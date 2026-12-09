#!/usr/bin/env python3
"""Executable regression for online backups (repository seed 43127).

Runs the deterministic event-ordering scenario for one warmup and three
measured rounds (fresh source and backup locations each round), the two
independent-copy SIGKILL boundaries, and the embedded I/O-fault retry check.
Prints exactly one final ``systems-backup-v1`` JSON report line on stdout and
exits nonzero if any requirement fails.

Usage:
    python3 -B tools/verify_backup.py [--work DIR] [--keep]
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools._backup_check import (  # noqa: E402
    MEASURED_ROUNDS, PEAK_LIMIT_BYTES, WARMUP_ROUNDS,
    run_embedded_checks, run_kill_boundary, run_round,
)
from tools._workload import plan  # noqa: E402


def pin_cpus():
    """Use at most two CPUs for this process tree, matching the fixed harness."""
    affinity = 'unknown'
    if hasattr(os, 'sched_getaffinity'):
        mask = sorted(os.sched_getaffinity(0))
        if len(mask) > 2:
            try:
                os.sched_setaffinity(0, mask[:2])
            except OSError:
                pass
        affinity = sorted(os.sched_getaffinity(0))
    return affinity


def cgroup_value(name):
    try:
        return (Path('/sys/fs/cgroup') / name).read_text().strip()
    except OSError:
        return 'unknown'


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', help='directory for all round artifacts (default: temp dir)')
    parser.add_argument('--keep', action='store_true',
                        help='keep the default temporary work directory after success')
    args = parser.parse_args(argv)

    data = plan()
    affinity = pin_cpus()
    if args.work:
        work = Path(args.work)
        work.mkdir(parents=True, exist_ok=True)
        cleanup_work = False
    else:
        work = Path(tempfile.mkdtemp(prefix='drt-backup-'))
        cleanup_work = not args.keep

    report = {
        'kind': 'systems-backup-v1',
        'seed': 43127,
        'work': str(work),
        'limits': {'cpu_affinity': affinity, 'cpu.max': cgroup_value('cpu.max'),
                   'memory.max': cgroup_value('memory.max'),
                   'pids.max': cgroup_value('pids.max')},
        'peak_limit_bytes': PEAK_LIMIT_BYTES,
        'warmup_rounds': WARMUP_ROUNDS,
        'measured_rounds': MEASURED_ROUNDS,
        'checks': [],
        'embedded': None,
        'rounds': [],
        'kill_boundaries': [],
        'failures': [],
        'exit': 0,
    }

    try:
        embedded = run_embedded_checks(work, data)
        report['embedded'] = {'all_passed': embedded['all_passed'],
                              'checks': embedded['checks']}
        report['checks'].extend(embedded['checks'])

        for round_index in range(WARMUP_ROUNDS + MEASURED_ROUNDS):
            warmup = round_index < WARMUP_ROUNDS
            try:
                round_report = run_round(work, data, round_index, warmup)
                report['rounds'].append(round_report)
                report['checks'].append({
                    'name': (f'round {round_index} '
                             f'({"warmup" if warmup else "measured"}) '
                             'ordered online progress, v48 recovery and restored v49'),
                    'passed': True,
                    'detail': {'peak_backup_bytes': round_report.get('peak_backup_bytes'),
                               'paused_bytes': round_report.get('paused_bytes'),
                               'event_order_ok': round_report.get('event_order_ok'),
                               'pulse_queries': round_report.get('pulse_queries'),
                               'service_exit': round_report.get('service_exit'),
                               'peak_rss_KiB': round_report.get('peak_rss_KiB')},
                })
            except BaseException:  # noqa: BLE001 - record and continue the suite
                report['failures'].append(f'round {round_index} failed')
                report['rounds'].append({'round': round_index, 'warmup': warmup,
                                         'passed': False, 'traceback': traceback.format_exc()})
                report['checks'].append({'name': f'round {round_index} scenario',
                                         'passed': False})

        for boundary in ('data', 'published'):
            try:
                boundary_report = run_kill_boundary(work, data, boundary)
                report['kill_boundaries'].append(boundary_report)
                recovery = boundary_report.get('recovery') or {}
                if boundary == 'data':
                    name = (f'SIGKILL at backup-data: source retains confirmed v49 and keeps '
                            f'editing; the unused destination path is reusable for a fresh '
                            f'backup at v{boundary_report.get("rebackup_version")} that restores')
                else:
                    name = ('SIGKILL at backup-published: source retains confirmed v49 and keeps '
                            'editing; the just-published product independently recovers exactly '
                            'to version 48 and its own v49 commit')
                report['checks'].append({
                    'name': name,
                    'passed': True,
                    'detail': {'readonly_windows':
                               (boundary_report.get('readonly_recovery') or {}).get('windows_checked'),
                               'restore_windows': recovery.get('windows_checked'),
                               'reopened_windows': recovery.get('reopened_windows'),
                               'rebackup_version': boundary_report.get('rebackup_version')},
                })
            except BaseException:  # noqa: BLE001
                report['failures'].append(f'kill boundary {boundary} failed')
                report['kill_boundaries'].append({'boundary': boundary, 'passed': False,
                                                  'traceback': traceback.format_exc()})
                report['checks'].append({'name': f'SIGKILL boundary {boundary}', 'passed': False})

        measured = [r for r in report['rounds']
                    if not r.get('warmup') and r.get('passed')]
        peaks = [r.get('peak_backup_bytes', 0) for r in measured]
        report['formal_peak_bytes'] = peaks
        report['formal_peak_max_bytes'] = max(peaks, default=0)
        report['peak_within_limit'] = report['formal_peak_max_bytes'] <= PEAK_LIMIT_BYTES
        report['checks'].append({
            'name': f'max peak backup logical bytes across {MEASURED_ROUNDS} measured rounds '
                    f'<= {PEAK_LIMIT_BYTES} ({PEAK_LIMIT_BYTES // 1024 // 1024} MiB)',
            'passed': report['peak_within_limit'] and len(measured) == MEASURED_ROUNDS,
            'detail': {'peaks_bytes': peaks, 'max_bytes': report['formal_peak_max_bytes']},
        })

        if report['failures'] or not all(check['passed'] for check in report['checks']):
            report['exit'] = 1
    except BaseException:  # noqa: BLE001
        report['exit'] = 1
        report['fatal_traceback'] = traceback.format_exc()

    print(json.dumps(report, separators=(',', ':'), allow_nan=False), flush=True)
    if report['exit'] == 0 and cleanup_work:
        shutil.rmtree(work, ignore_errors=True)
    elif report['exit'] != 0:
        print(f'backup regression work directory retained at {work}', file=sys.stderr, flush=True)
    return report['exit']


if __name__ == '__main__':
    sys.exit(main())
