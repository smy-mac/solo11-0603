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
from tools._backup_check import PEAK_LIMIT_BYTES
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
    'test_backup_embedded_snapshot_restores_and_continues_independently': 'online embedded backup states the logical version, restores independently and continues; source stays isolated',
    'test_backup_io_error_preserves_source_and_allows_retry': 'backup write I/O error preserves the confirmed source and allows retry',
    'test_backup_loopback_command_reports_logical_version': 'loopback backup command publishes a new directory and reports the logical version',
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


def run_tests(work, report):
    command = [PYTHON, '-B', str(ROOT / 'tests' / 'test_index.py')]
    result = report['tests'] = {'command': command}
    stdout, stderr = work / 'tests.stdout', work / 'tests.stderr'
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
    for case, description in TEST_CASES.items():
        passed = re.search(r'^' + case + r' \([^\n]+\) \.\.\. ok$', result['stderr'], re.M) is not None
        report['checks'].append({'name': description, 'passed': passed})
    require(result['exit'] == 0 and all(check['passed'] for check in report['checks']), 'test suite failed')


def run_backup_suite(work, report):
    """Run the seed-43127 online backup acceptance regression as a subprocess."""
    command = [PYTHON, '-B', str(ROOT / 'tools' / 'verify_backup.py'),
               '--work', str(work / 'backup')]
    result = report['backup'] = {'command': command}
    stdout, stderr = work / 'backup.stdout', work / 'backup.stderr'
    with stdout.open('wb') as out, stderr.open('wb') as err:
        backup = subprocess.Popen(command, cwd=ROOT, stdout=out, stderr=err, start_new_session=True)
        try:
            result['exit'] = backup.wait(timeout=300)
        except BaseException:
            try:
                os.killpg(backup.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            result['exit'] = backup.wait(timeout=10)
            raise
        finally:
            result['stdout'] = stdout.read_text()
            result['stderr'] = stderr.read_text()
    report_line = next((line for line in result['stdout'].splitlines()
                        if line.startswith('{"kind":"systems-backup-v1"')), None)
    require(report_line is not None, 'backup verifier did not emit its JSON report')
    backup_report = json.loads(report_line)
    result['report'] = backup_report
    for check in backup_report.get('checks', []):
        report['checks'].append({'name': 'backup: ' + check['name'],
                                 'passed': bool(check['passed']), 'detail': check.get('detail')})
    require(result['exit'] == 0 and backup_report.get('exit') == 0,
            'backup regression failed: ' + json.dumps(backup_report.get('failures'), ensure_ascii=False)
            + '\n' + (backup_report.get('fatal_traceback') or '')[-2000:]
            + '\n' + result['stderr'][-2000:])
    require(backup_report.get('peak_within_limit'), 'backup peak logical bytes exceeded 3 MiB')
    report['backup_summary'] = {
        'kind': backup_report['kind'], 'seed': backup_report['seed'],
        'limits': backup_report.get('limits'),
        'peak_limit_bytes': backup_report.get('peak_limit_bytes'),
        'formal_peak_bytes': backup_report.get('formal_peak_bytes'),
        'formal_peak_max_bytes': backup_report.get('formal_peak_max_bytes'),
        'rounds': [{'round': r.get('round'), 'warmup': r.get('warmup'),
                    'passed': r.get('passed'),
                    'peak_backup_bytes': r.get('peak_backup_bytes'),
                    'paused_bytes': r.get('paused_bytes'),
                    'event_order_ok': r.get('event_order_ok'),
                    'pulse_queries': r.get('pulse_queries'),
                    'service_exit': r.get('service_exit'),
                    'peak_rss_KiB': r.get('peak_rss_KiB'),
                    'recovery_windows': (r.get('recovery') or {}).get('windows_checked'),
                    'restored_reopen_windows': (r.get('recovery') or {}).get('reopened_windows')}
                   for r in backup_report.get('rounds', [])],
        'kill_boundaries': [{'boundary': k.get('boundary'), 'passed': k.get('passed'),
                             'rebackup_version': k.get('rebackup_version'),
                             'readonly_windows': (k.get('readonly_recovery') or {}).get('windows_checked'),
                             'restore_windows': (k.get('recovery') or {}).get('windows_checked'),
                             'reopen_windows': (k.get('recovery') or {}).get('reopened_windows')}
                            for k in backup_report.get('kill_boundaries', [])],
        'embedded_checks_passed': backup_report.get('embedded', {}).get('all_passed'),
    }


def alarm(*_):
    raise TimeoutError('baseline ten-minute deadline exceeded')


def main():
    data = plan()
    report = {'kind': 'systems-baseline-v1', 'command': ['python3', '-B', 'tools/verify_baseline.py'],
              'workload': {'records': 48, 'concurrency': 3, 'warmup': 1, 'repetitions': 3,
                           'seed': SEED, 'preloaded_rectangles': 1024, 'queries': 96,
                           'post_timing_snapshot_repeat_queries': 1, 'compactions': 3,
                           'input_sha256': summary(data), 'synchronization': data['sync']},
              'checks': [], 'measurements': [], 'rounds': [],
              'rss_scope': 'direct wait4 of each service PID at normal exit; Linux KiB or Darwin bytes divided by 1024; '
                           'maximum of three measured service lifetimes, including preload and service threads',
              'timing_scope': 'monotonic mixed-stage wall time, including synchronization and compaction; '
                              'excluding preload, post-timing repeat, oracle checks and cleanup'}
    signal.signal(signal.SIGALRM, alarm)
    signal.alarm(600)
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
            run_backup_suite(work, report)
            for i in range(4):
                report['rounds'].append({'warmup': i == 0, **round_run(work / f'round-{i}', data)})
        report['checks'].extend([
            {'name': 'staged independent writer and two snapshot readers match the flat oracle', 'passed': True},
            {'name': 'three physical compactions per round preserve pinned state and reclaim old generation files', 'passed': True},
            {'name': 'online backup event ordering, v48/v49 recovery, SIGKILL boundaries and 3 MiB peak', 'passed': True},
        ])
        measured = report['rounds'][1:]
        measurements = [
            {'name': 'throughput', 'unit': 'batches/s',
             'value': statistics.median(r['batches_per_second'] for r in measured)},
            {'name': 'peak_rss', 'unit': 'KiB', 'value': max(r['peak_rss_KiB'] for r in measured)},
            {'name': 'backup_peak_logical_bytes', 'unit': 'bytes',
             'value': report['backup_summary']['formal_peak_max_bytes'],
             'limit_bytes': PEAK_LIMIT_BYTES},
        ]
        require(all(math.isfinite(m['value']) and m['value'] > 0 for m in measurements), measurements)
        require(measurements[-1]['value'] <= PEAK_LIMIT_BYTES, measurements[-1])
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
